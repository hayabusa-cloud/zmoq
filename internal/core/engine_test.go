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

type link struct {
	uni, bidi                     uint64
	data                          []byte
	cap                           int
	async                         bool
	noUni, noBidi                 bool
	pending                       []byte
	wakes, resets, stops, resumes int
	code, protected               uint64
}

func (l *link) Open(uni bool) (uint64, error) {
	if uni {
		if l.noUni {
			return 0, iox.ErrWouldBlock
		}
		l.uni += 4
		return l.uni - 4, nil
	}
	if l.noBidi {
		return 0, iox.ErrWouldBlock
	}
	l.bidi += 4
	return l.bidi - 4, nil
}
func (l *link) Write(id uint64, p []byte, fin bool) (int, error) {
	if id < 6 || fin {
		return len(p), nil
	}
	if l.async && len(l.data) >= 6 {
		l.pending = p
		return 0, core.ErrPending
	}
	n := min(len(p), l.cap-len(l.data))
	l.data = append(l.data, p[:n]...)
	if n < len(p) {
		return n, iox.ErrWouldBlock
	}
	return n, nil
}
func (l *link) Protect(_, end uint64)   { l.protected = end }
func (l *link) Reset(_, code uint64)    { l.resets++; l.code = code }
func (l *link) Stop(uint64, uint64)     { l.stops++ }
func (l *link) Resume(uint64)           { l.resumes++ }
func (l *link) Release(uint64)          {}
func (l *link) Datagram(p []byte) error { l.data = append(l.data, p...); return nil }
func (l *link) Close(code uint64)       { l.code = code }
func (l *link) Wake()                   { l.wakes++ }

var testLimits = zmoq.Limits{Requests: 2, Subgroups: 2, PendingBytes: 64, EarlyStreams: 1}

func engine(t testing.TB, server bool, h zmoq.Handler) (*core.Engine, *link, zmoq.Session) {
	t.Helper()
	return engineWithLimits(t, server, h, testLimits)
}

func engineWithLimits(t testing.TB, server bool, h zmoq.Handler, limits zmoq.Limits) (*core.Engine, *link, zmoq.Session) {
	t.Helper()
	l := &link{uni: 2, cap: 100000}
	peer := uint64(3)
	if server {
		l.uni = 3
		l.bidi = 1
		peer = 2
	}
	var s zmoq.Session
	h.OnReady = func(session zmoq.Session) { s = session }
	e, err := core.New(core.Opening{Server: server, TimedFinish: true}, zmoq.Config{Handler: h, Limits: limits}, l)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Remote(peer, true)
	for _, b := range []byte{0xaf, 0, 0} {
		if n := e.Input(peer, []byte{b}); n != 1 {
			t.Fatal(n)
		}
	}
	if s == (zmoq.Session{}) {
		t.Fatal("not ready")
	}
	return e, l, s
}

var track = zmoq.Track{Namespace: []string{"s"}, Name: "v"}
var group = zmoq.Group{ID: 1, Priority: 128, First: true, EndGroup: true}
var payload = []byte("abc")

func publisher(t testing.TB, h zmoq.Handler, params wire.Params) (*core.Engine, *link, zmoq.Publication, zmoq.Subgroup) {
	t.Helper()
	return publisherInfo(t, h, params, zmoq.Info{})
}

func publisherInfo(t testing.TB, h zmoq.Handler, params wire.Params, info zmoq.Info) (*core.Engine, *link, zmoq.Publication, zmoq.Subgroup) {
	t.Helper()
	e, l, pub := subscribe(t, h, params, info, testLimits)
	g, err := pub.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	return e, l, pub, g
}

func subscribe(t testing.TB, h zmoq.Handler, params wire.Params, info zmoq.Info, limits zmoq.Limits) (*core.Engine, *link, zmoq.Publication) {
	t.Helper()
	var pub zmoq.Publication
	h.OnSubscribe = func(o zmoq.Offer, _ zmoq.Track) {
		var err error
		pub, err = o.AcceptInfo(info)
		if err != nil {
			t.Error(err)
		}
	}
	e, l, _ := engineWithLimits(t, true, h, limits)
	e.Remote(0, false)
	b := wire.AppendSubscribe(nil, 0, track, params)
	if n := e.Input(0, b); n != len(b) {
		t.Fatal(n)
	}
	e.End(0, nil)
	e.Step(time.Now())
	e.Step(time.Now())
	return e, l, pub
}

func TestLiveEndMarker(t *testing.T) {
	for _, status := range []uint64{0, 3, 4} {
		e, l, _, g := publisher(t, zmoq.Handler{}, wire.Params{})
		var calls int
		done := func(n int, err error) {
			calls++
			if n != 0 || err != nil {
				t.Errorf("status %d: result %d, %v", status, n, err)
			}
		}
		// A rejected marker leaves the sender open.
		if err := g.SendStatus(4, 3, []byte{1}, done); err != zmoq.ErrState {
			t.Fatal(err)
		}
		if err := g.SendStatus(5, status, nil, done); err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
		if calls != 1 {
			t.Fatalf("status %d: %d results", status, calls)
		}
		end := len(l.data)
		err := g.Send(6, nil, done)
		if status == 0 && err != nil || status != 0 && err != zmoq.ErrState {
			t.Fatalf("status %d: next send returned %v", status, err)
		}
		if err := g.Finish(); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			e.Step(time.Now())
		}
		if status == 0 && calls != 2 || status != 0 && (calls != 1 || len(l.data) != end) {
			t.Fatalf("status %d: %d results, wire %x", status, calls, l.data)
		}
	}
}

func TestPublicationAbort(t *testing.T) {
	for _, tc := range []struct{ code, reset uint64 }{{9, 1}, {5, 5}, {0x12, 0x12}} {
		for _, phase := range []string{"settled", "pending", "FIN submitted"} {
			var params wire.Params
			if phase == "FIN submitted" {
				params.SubgroupTimeout = 60000
			}
			e, l, p, g := publisher(t, zmoq.Handler{}, params)
			l.async = phase == "pending"
			var calls, accepted int
			var result error
			if err := g.Send(0, payload, func(n int, err error) {
				calls++
				accepted, result = n, err
			}); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			e.Step(now)
			e.Step(now)
			if phase == "FIN submitted" {
				if err := g.FinishAt(now); err != nil {
					t.Fatal(err)
				}
				if _, due, _ := e.Step(now); !due.Equal(now.Add(time.Minute)) {
					t.Fatal("missing FIN deadline", due)
				}
			}
			if err := p.Abort(tc.code, "limit"); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			if l.async {
				if calls != 0 || !bytes.Equal(l.pending, payload) {
					t.Fatalf("premature settlement: %d calls, loan %x", calls, l.pending)
				}
				e.Written(7, 1, nil)
				e.Step(now)
				failure, ok := result.(*zmoq.Error)
				if !ok || failure.Scope != "publication" || failure.Code != tc.code || failure.Reason != "limit" || accepted != 1 {
					t.Fatalf("result %d, %#v", accepted, result)
				}
			} else if result != nil || accepted != len(payload) {
				t.Fatalf("completed result %d, %v", accepted, result)
			}
			e.Step(now.Add(time.Minute))
			if calls != 1 || l.resets != 1 || l.code != tc.reset {
				t.Fatalf("abort %d, %s: %d results, %d resets with code %d", tc.code, phase, calls, l.resets, l.code)
			}
		}
	}
}

func TestCloseDuringSendCheck(t *testing.T) {
	for _, allow := range []bool{true, false} {
		h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
			if a.Accepted == 0 {
				return true
			}
			if err := a.Publication.Session().Close(); err != nil {
				t.Fatal(err)
			}
			return allow
		}}
		e, l, _, g := publisher(t, h, wire.Params{})
		l.cap = 7 // Six header bytes and one payload byte.
		calls := 0
		if err := g.Send(0, payload, func(n int, err error) {
			calls++
			if n != 1 || err != zmoq.ErrClosed {
				t.Error(allow, n, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		e.Step(now)
		e.Step(now)
		l.cap = 64
		e.Writable(7)
		for range 3 {
			e.Step(now)
		}
		if calls != 1 || len(l.data) != 7 {
			t.Fatal(allow, calls, l.data)
		}
	}
}

func TestDatagramPermission(t *testing.T) {
	var allowed bool
	var attempts []zmoq.Attempt
	h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
		attempts = append(attempts, a)
		return allowed
	}}
	_, l, p := subscribe(t, h, wire.Params{}, zmoq.Info{}, testLimits)
	if err := p.Datagram(group, 2, payload); err != zmoq.ErrDenied || len(l.data) != 0 {
		t.Fatalf("denied datagram: %v, sent %x", err, l.data)
	}
	allowed = true
	if err := p.Datagram(group, 2, payload); err != nil {
		t.Fatal(err)
	}
	g, header, data, code := wire.ParseDatagram(l.data)
	if code != 0 || g.Group != group.ID || header.ID != 2 || !bytes.Equal(data, payload) {
		t.Fatalf("allowed datagram: %x", l.data)
	}
	want := zmoq.Attempt{Publication: p, Group: group, ID: 2}
	if len(attempts) != 2 || attempts[0] != want || attempts[1] != want {
		t.Fatalf("got attempts %v, want two checks of %v", attempts, want)
	}
}

func TestEndDuringDatagramCheck(t *testing.T) {
	for _, closeSession := range []bool{true, false} {
		h := zmoq.Handler{Allow: func(a zmoq.Attempt) bool {
			if closeSession {
				return a.Publication.Session().Close() == nil
			}
			return a.Publication.Finish() == nil
		}}
		_, l, p := subscribe(t, h, wire.Params{}, zmoq.Info{}, testLimits)
		if err := p.Datagram(group, 0, payload); err != zmoq.ErrClosed || len(l.data) != 0 {
			t.Fatal(closeSession, err, l.data)
		}
	}
}

func TestRevoke(t *testing.T) {
	for _, cut := range []int{0, 1, 4, 6, 7, 8} {
		allow := true
		e, l, p, g := publisher(t, zmoq.Handler{Allow: func(zmoq.Attempt) bool { return allow }}, wire.Params{})
		l.cap = cut
		var calls int
		done := func(n int, err error) {
			calls++
			if n != max(0, cut-6) || err != zmoq.ErrDenied {
				t.Errorf("cut %d: %d %v", cut, n, err)
			}
		}
		if err := g.Send(0, make([]byte, 65), done); err != zmoq.ErrLimit {
			t.Fatal(err)
		}
		if err := g.Send(0, payload, done); err != nil {
			t.Fatal(err)
		}
		if err := g.Send(1, payload, done); err != zmoq.ErrState {
			t.Fatal(err)
		}
		now := time.Now()
		for range 3 {
			e.Step(now)
		}
		if ready, d, _ := e.Step(now); ready || !d.IsZero() || calls != 0 || len(l.data) != cut {
			t.Fatal(cut, ready, d, calls, l.data)
		}
		if cut >= 6 && l.protected != 4 {
			t.Fatal(l.protected)
		}
		allow = false
		p.Session().Recheck()
		e.Step(now)
		e.Writable(7)
		e.Step(now)
		if calls != 1 || len(l.data) != cut || l.resets != 1 {
			t.Fatal(cut, calls, l.data, l.resets)
		}
		if err := g.Send(1, payload, done); err != zmoq.ErrClosed {
			t.Fatal(err)
		}
	}
}

func TestResumeEveryCut(t *testing.T) {
	for i := 0; i <= 9; i++ {
		for j := i; j <= 9; j++ {
			e, l, _, g := publisher(t, zmoq.Handler{}, wire.Params{})
			calls := 0
			if err := g.Send(0, payload, func(n int, err error) {
				calls++
				if n != 3 || err != nil {
					t.Fatal(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int{i, j, 9} {
				l.cap = limit
				e.Writable(7)
				for range 3 {
					e.Step(time.Now())
				}
			}
			if calls != 1 || !bytes.Equal(l.data, []byte{0x58, 0, 1, 128, 0, 3, 'a', 'b', 'c'}) {
				t.Fatal(i, j, calls, l.data)
			}
		}
	}
}

func TestDelayedCompletion(t *testing.T) {
	var events []string
	e, l, p, g := publisher(t, zmoq.Handler{OnClose: func(zmoq.Session, error) { events = append(events, "close") }}, wire.Params{})
	l.async = true
	if err := g.Send(0, payload, func(n int, err error) {
		if n != 1 || err != zmoq.ErrCanceled {
			t.Error(n, err)
		}
		events = append(events, "done")
	}); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		e.Step(time.Now())
	}
	if string(l.pending) != "abc" {
		t.Fatal(l.pending)
	}
	if err := g.Reset(); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	if _, err := p.OpenSubgroup(group); err != zmoq.ErrState {
		t.Fatal(err)
	}
	if err := p.Session().Close(); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	if len(events) > 0 {
		t.Fatal(events)
	}
	e.Written(7, 1, errors.New("transport reset"))
	e.Written(7, 2, nil)
	for range 4 {
		e.Step(time.Now())
	}
	if len(events) != 2 || events[0] != "done" || events[1] != "close" {
		t.Fatal(events)
	}
}

func TestFirstObject(t *testing.T) {
	var prior zmoq.Delivery
	var count int
	e, _, session := engine(t, false, zmoq.Handler{
		OnObject: func(d zmoq.Delivery, m zmoq.Object) {
			if prior.FirstObject() || d.FirstObject() != (count == 0) || m.First != (count < 2) {
				t.Fatalf("object %d, prior %v first %v header %v", count, prior.FirstObject(), d.FirstObject(), m.First)
			}
			prior = d
			count++
		},
	})
	if _, err := session.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	// The first published object can have a nonzero ID. Its stream
	// header remains marked on later objects.
	e.Input(7, []byte{0x50, 7, 1, 128, 3, 1})
	if !prior.FirstObject() {
		t.Fatal("missing first object during a partial delivery")
	}
	e.Input(7, []byte{42, 0, 1, 43})
	e.End(7, nil)
	e.Remote(11, true)
	e.Input(11, []byte{16, 7, 2, 128, 0, 1, 44})
	e.End(11, nil)
	if count != 3 || prior.FirstObject() {
		t.Fatal(count, prior.FirstObject())
	}
}

func TestReceiveBeforeAliasAndPause(t *testing.T) {
	var paused zmoq.Delivery
	var body []byte
	var complete, done int
	e, l, s := engine(t, false, zmoq.Handler{
		OnData: func(d zmoq.Delivery, p []byte) int {
			n := len(p)
			if len(body) == 0 {
				n = 1
				paused = d
			}
			body = append(body, p[:n]...)
			return n
		},
		OnEnd: func(_ zmoq.Delivery, err error) {
			if err != nil {
				t.Error(err)
			}
			complete++
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			if err != nil {
				t.Error(err)
			}
			done++
		},
	})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	b := []byte{0x58, 7, 1, 128, 0, 3, 'a', 'b', 'c'}
	e.Remote(7, true)
	if n := e.Input(7, b); n != 4 {
		t.Fatal(n)
	}
	e.Remote(11, true)
	e.Input(11, b)
	if l.stops != 1 {
		t.Fatal(l.stops)
	}
	e.Input(0, []byte{4, 2, 7, 0, 11, 3, 2, 1, 0})
	e.End(0, nil)
	e.Step(time.Now())
	if l.resumes != 1 || done != 0 {
		t.Fatal(l.resumes, done)
	}
	if n := e.Input(7, b[4:]); n != 3 {
		t.Fatal(n)
	}
	// Sharing the alias after one payload byte cannot move the delivery.
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(4, []byte{4, 2, 7, 0})
	if paused.Subscription() != sub {
		t.Fatal("delivery key")
	}
	if err = paused.Resume(); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	if l.resumes != 2 {
		t.Fatal(l.resumes)
	}
	if n := e.Input(7, b[7:]); n != 2 {
		t.Fatal(n)
	}
	e.End(7, nil)
	e.Step(time.Now())
	if string(body) != "abc" || complete != 1 || done != 1 {
		t.Fatal(string(body), complete, done)
	}
	if err = paused.Resume(); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
	if err = sub.Cancel(); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
}

func TestDeadline(t *testing.T) {
	for _, params := range []wire.Params{{ObjectTimeout: 50}, {SubgroupTimeout: 50}} {
		e, l, _, g := publisher(t, zmoq.Handler{}, params)
		if params.ObjectTimeout != 0 {
			l.cap = 7
		}
		called := 0
		if err := g.Send(0, payload, func(n int, err error) {
			called++
			if params.ObjectTimeout != 0 && (n != 1 || err != zmoq.ErrTimeout) {
				t.Error(n, err)
			}
			if params.SubgroupTimeout != 0 && (n != 3 || err != nil) {
				t.Error(n, err)
			}
		}); err != nil {
			t.Fatal(err)
		}
		if err := g.Finish(); err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		for range 4 {
			e.Step(now)
		}
		ready, d, _ := e.Step(now)
		if ready || d.IsZero() {
			t.Fatal(ready, d)
		}
		e.Step(d.Add(time.Millisecond))
		if l.code != 2 || called != 1 {
			t.Fatal(l.code, called)
		}
	}
}

func TestObservedFIN(t *testing.T) {
	for _, finish := range []bool{false, true} {
		e, l, _, g := publisher(t, zmoq.Handler{}, wire.Params{SubgroupTimeout: 60000})
		now := time.Now()
		if err := g.ObserveFIN(now); err != zmoq.ErrState {
			t.Fatal("timer before first send", err)
		}
		count := 0
		done := func(n int, err error) {
			if err != nil || n != len(payload) {
				t.Error(n, err)
			}
			count++
		}
		if err := g.Send(0, payload, done); err != nil {
			t.Fatal(err)
		}
		if err := g.ObserveFIN(now); err != nil {
			t.Fatal(err)
		}
		for range 4 {
			e.Step(now)
		}
		if count != 1 {
			t.Fatal("observation blocked first result")
		}
		if finish {
			if err := g.Send(1, payload, done); err != nil {
				t.Fatal(err)
			}
			if err := g.FinishAt(now.Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			for range 4 {
				e.Step(now)
			}
			if count != 2 {
				t.Fatal("queued object lost")
			}
		}
		ready, due, _ := e.Step(now)
		if ready || !due.Equal(now.Add(time.Minute)) {
			t.Fatalf("finish %v, ready %v due %v", finish, ready, due)
		}
		e.Step(due)
		e.Step(due)
		if l.resets != 1 || l.code != 2 || g.ObserveFIN(now) != zmoq.ErrClosed {
			t.Fatal("timer did not retire exactly once", l.resets, l.code)
		}
	}
}

func TestLargeSetup(t *testing.T) {
	l := &link{uni: 3}
	ready := false
	e, err := core.New(core.Opening{Server: true}, zmoq.Config{Handler: zmoq.Handler{OnReady: func(zmoq.Session) { ready = true }}}, l)
	if err != nil {
		t.Fatal(err)
	}
	e.Remote(2, true)
	b := wire.AppendSetup(nil, "/"+string(bytes.Repeat([]byte("x"), 32768)), "host")
	for len(b) > 0 {
		n := min(31, len(b))
		if e.Input(2, b[:n]) != n {
			t.Fatal(n)
		}
		b = b[n:]
	}
	e.Step(time.Now())
	if !ready {
		t.Fatal("setup incomplete")
	}
}

func TestSendAllocations(t *testing.T) {
	e, l, _, g := publisher(t, zmoq.Handler{}, wire.Params{})
	l.data = make([]byte, 0, 32)
	done := func(_ int, _ error) {}
	now := time.Now()
	id := uint64(0)
	n := testing.AllocsPerRun(1000, func() {
		l.data = l.data[:0]
		id++
		if err := g.Send(id, payload, done); err != nil {
			panic(err)
		}
		e.Step(now)
		e.Step(now)
	})
	if n != 0 {
		t.Fatalf("steady send allocations %v", n)
	}
}
