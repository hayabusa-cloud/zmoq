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

func timeoutUpdate(id, object, subgroup uint64) []byte {
	return wire.AppendMessage(nil, wire.RequestUpdate, wire.Message{
		ID: id, Present: 1<<2 | 1<<6,
		Params: wire.Params{Priority: 128, ObjectTimeout: object, SubgroupTimeout: subgroup},
	})
}

func TestActiveTimeoutUpdate(t *testing.T) {
	for _, tc := range []struct {
		name          string
		initial, next uint64
		property      []byte
		fin, observed bool
		want          error
	}{
		{name: "enable object", next: 1000, want: zmoq.ErrTimeout},
		{name: "disable object", initial: 1000},
		{name: "publisher object", initial: 1000, property: wire.Append([]byte{2}, 1500), want: zmoq.ErrTimeout},
		{name: "enable FIN", fin: true, next: 1000, want: zmoq.ErrTimeout},
		{name: "disable FIN", fin: true, initial: 1000},
		{name: "publisher FIN", fin: true, initial: 1000, property: wire.Append([]byte{6}, 1500), want: zmoq.ErrTimeout},
		{name: "observed without timer", fin: true, observed: true, next: 1000},
		{name: "observed with timer", fin: true, observed: true, initial: 1000, want: zmoq.ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changes := 0
			e, _, p := updateReceiver(t, &changes)
			now := time.Now()
			update := func(id, ms uint64) {
				if tc.fin {
					e.Input(8, timeoutUpdate(id, 0, ms))
				} else {
					e.Input(8, timeoutUpdate(id, ms, 0))
				}
				e.Step(now)
			}
			update(2, tc.initial)
			meta := group
			meta.WithProperties = true
			g, err := p.OpenSubgroup(meta)
			if err != nil {
				t.Fatal(err)
			}
			first := false
			if err := g.SendObject(0, 0, tc.property, payload, func(n int, err error) {
				if n != len(payload) || err != nil {
					t.Error(n, err)
				}
				first = true
			}); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			e.Step(now)
			if !first {
				t.Fatal("first object still pending")
			}
			if tc.observed {
				if err := g.ObserveFIN(now); err != nil {
					t.Fatal(err)
				}
			}
			update(4, tc.next)
			calls := 0
			if err := g.Send(1, payload, func(n int, err error) {
				calls++
				if err != tc.want || err == nil && n != len(payload) || err != nil && n != 0 {
					t.Error(n, err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			if tc.fin {
				if err := g.FinishAt(now); err != nil {
					t.Fatal(err)
				}
			}
			for range 4 {
				e.Step(now.Add(3 * time.Second))
			}
			if changes != 2 || calls != 1 {
				t.Fatal(changes, calls)
			}
		})
	}
}

func TestFinishAtZero(t *testing.T) {
	e, l, _, g := publisher(t, zmoq.Handler{}, wire.Params{SubgroupTimeout: 60000})
	now := time.Now()
	l.cap = 7 // Header and one payload byte.
	var calls int
	if err := g.Send(0, payload, func(n int, err error) {
		calls++
		if n != len(payload) || err != nil {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	if len(l.data) != l.cap || l.data[6] != payload[0] {
		t.Fatal("expected a short write", l.data)
	}
	if err := g.ObserveFIN(now); err != nil {
		t.Fatal(err)
	}
	if err := g.FinishAt(time.Time{}); err != zmoq.ErrState {
		t.Fatal("missing FIN time", err)
	}
	if ready, due, _ := e.Step(now); ready || !due.Equal(now.Add(time.Minute)) || calls != 0 || l.resets != 0 {
		t.Fatal("changed pending send", ready, due, calls, l.resets)
	}
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	l.cap = 64
	e.Writable(7)
	e.Step(now)
	e.Step(now)
	if calls != 1 || !bytes.Equal(l.data[6:], payload) {
		t.Fatal("resumed payload", calls, l.data)
	}
}

func TestEmptySubgroupTimeout(t *testing.T) {
	info := zmoq.Info{Properties: string(wire.Append([]byte{6}, 60000))}
	hints := 0
	e, l, p := subscribe(t, zmoq.Handler{OnCapacity: func(zmoq.Session) { hints++ }}, wire.Params{}, info, zmoq.Limits{Subgroups: 1})
	now := time.Now()
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	_, due, _ := e.Step(now)
	if !due.Equal(now.Add(time.Minute)) {
		t.Fatal("missing track deadline", due)
	}
	next, err := p.OpenSubgroup(zmoq.Group{ID: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := next.FinishAt(time.Time{}); err != zmoq.ErrState {
		t.Fatal("missing FIN time must not wait for timer credit", err)
	}
	fin := due.Add(-time.Second)
	if err := next.FinishAt(fin); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	e.Step(due)
	if hints != 1 || l.resets != 1 || l.code != 2 {
		t.Fatal(hints, l.resets, l.code)
	}
	if err := next.FinishAt(fin); err != nil {
		t.Fatal(err)
	}
	e.Step(due)
	if _, retryDue, _ := e.Step(due); !retryDue.Equal(fin.Add(time.Minute)) {
		t.Fatal("retry changed FIN time", retryDue)
	}
}

func TestUpdateDuringPartialObject(t *testing.T) {
	changes := 0
	e, l, p := updateReceiver(t, &changes)
	now := time.Now()
	e.Input(8, timeoutUpdate(2, 60000, 0))
	e.Step(now)
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	l.data, l.cap = nil, 7
	count := 0
	if err := g.Send(0, payload, func(n int, err error) {
		count++
		if n != 1 || err != zmoq.ErrTimeout {
			t.Error(n, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	_, due, _ := e.Step(now)
	if due.IsZero() || len(l.data) != 7 {
		t.Fatal("cut", due, l.data)
	}
	l.cap = 128
	e.Input(8, timeoutUpdate(4, 0, 0))
	_, after, _ := e.Step(now)
	if !after.Equal(due) || changes != 2 || count != 0 {
		t.Fatal("update reset admitted deadline", due, after, changes, count)
	}
	e.Step(due)
	if count != 1 {
		t.Fatal(count)
	}
}

func TestRelayFINRetirement(t *testing.T) {
	for _, action := range []string{"reuse", "abort"} {
		t.Run(action, func(t *testing.T) {
			e, l, p, g := publisher(t, zmoq.Handler{}, wire.Params{SubgroupTimeout: 60000})
			now := time.Now()
			var next zmoq.Subgroup
			if err := core.FinishRelay(g, now, func(_ zmoq.Group, err error) {
				if err != nil {
					t.Fatal(err)
				}
				if action == "abort" {
					err = p.Abort(5, "")
				} else {
					next, err = p.OpenSubgroup(zmoq.Group{ID: 2})
				}
				if err != nil {
					t.Fatal(err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			_, due, _ := e.Step(now) // FIN and retirement callback
			if action == "abort" {
				if !due.IsZero() || l.resets != 1 || l.code != 5 {
					t.Fatal("aborted receipt", due, l.resets, l.code)
				}
				return
			}
			if !due.Equal(now.Add(time.Minute)) {
				t.Fatal("lost FIN deadline on slot reuse", due)
			}

			// The new stream has an earlier deadline than the retired one.
			if err := next.FinishAt(now.Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			_, first, _ := e.Step(now)
			if !first.Equal(due.Add(-time.Second)) {
				t.Fatal("earliest receipt", first)
			}
			if _, remaining, _ := e.Step(first); !remaining.Equal(due) || l.resets != 1 {
				t.Fatal("remaining receipt", remaining, l.resets)
			}
			if _, remaining, _ := e.Step(due); !remaining.IsZero() || l.resets != 2 {
				t.Fatal("expired receipts", remaining, l.resets)
			}
		})
	}
}

func TestSubgroupTimerCapacity(t *testing.T) {
	// The first FIN keeps a receipt after the sender retires. There is
	// room to open two untimed subgroups, but only one can become timed.
	changes := 0
	e, l, p := updateReceiver(t, &changes)
	now := time.Now()
	e.Input(8, timeoutUpdate(2, 0, 60000))
	e.Step(now)
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	e.Input(8, timeoutUpdate(4, 0, 0))
	e.Step(now)
	for _, id := range []uint64{2, 3} {
		if _, err := p.OpenSubgroup(zmoq.Group{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	l.data = nil
	e.Input(8, timeoutUpdate(6, 1000, 60000))
	if changes != 2 || p.Options().ObjectTimeout != 0 || p.Options().SubgroupTimeout != 0 {
		t.Fatal("partial update", changes, p.Options())
	}
	for range 5 {
		e.Step(now)
	}
	want := append(wire.AppendFailure(wire.Failure{Code: 9}), wire.AppendResult(nil, wire.PublishDone, 8, 1, "")...)
	if !bytes.Equal(l.data, want) {
		t.Fatalf("got %x, want %x", l.data, want)
	}
}

func TestTimerCapacityAfterPosition(t *testing.T) {
	var p zmoq.Publication
	var lookups int
	e, l, _ := engineWithLimits(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			p, err = o.AcceptInfo(zmoq.Info{Properties: string(wire.Append([]byte{6}, 60000))})
			if err != nil {
				t.Fatal(err)
			}
		},
		UpdatePosition: func(pub zmoq.Publication, _ zmoq.Filter) (zmoq.Location, bool, error) {
			lookups++
			if lookups == 1 {
				return zmoq.Location{}, false, iox.ErrWouldBlock
			}
			// The old settings allow a reservation without a timer.
			if _, err := pub.OpenSubgroup(zmoq.Group{ID: 2}); err != nil {
				t.Fatal(err)
			}
			return zmoq.Location{}, false, nil
		},
		OnChange: func(zmoq.Publication, zmoq.Options) { t.Error("committed over capacity") },
	}, zmoq.Limits{Subgroups: 1})
	now := time.Now()
	e.Remote(8, false)
	e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128}))
	e.Step(now)
	e.Step(now)
	// The first FIN retains the only timer after the sender retires.
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	l.data = nil
	e.Input(8, timeoutUpdate(2, 1000, 60000))
	if err := p.ResumeUpdate(); err != nil {
		t.Fatal(err)
	}
	if o := p.Options(); lookups != 2 || o.ObjectTimeout != 0 || o.SubgroupTimeout != 0 {
		t.Fatal("partial update", lookups, o)
	}
	for range 5 {
		e.Step(now)
	}
	want := append(wire.AppendFailure(wire.Failure{Code: 9}), wire.AppendResult(nil, wire.PublishDone, 8, 1, "")...)
	if !bytes.Equal(l.data, want) {
		t.Fatalf("got %x, want %x", l.data, want)
	}
}

func TestSubgroupTimerWake(t *testing.T) {
	var p zmoq.Publication
	var hints int
	e, _, _ := engine(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			p, err = o.Accept()
			if err != nil {
				t.Fatal(err)
			}
		},
		OnCapacity: func(zmoq.Session) { hints++ },
	})
	now := time.Now()
	e.Remote(0, false)
	e.Input(0, wire.AppendSubscribe(nil, 0, track, wire.Params{Priority: 128, SubgroupTimeout: 60000}))
	e.Step(now)
	e.Step(now)
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.FinishAt(now); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	if _, err := p.OpenSubgroup(zmoq.Group{ID: 2}); err != nil {
		t.Fatal(err)
	}
	next := zmoq.Group{ID: 3}
	if _, err := p.OpenSubgroup(next); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	e.Input(0, timeoutUpdate(2, 0, 0))
	e.Step(now)
	e.Step(now)
	if hints != 1 {
		t.Fatal("capacity notifications", hints)
	}
	if _, err := p.OpenSubgroup(next); err != nil {
		t.Fatal(err)
	}
}

func TestForwardDatagramTimeout(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params wire.Params
		props  []byte
	}{
		{"object", wire.Params{ObjectTimeout: 100, SubgroupTimeout: 60000}, nil},
		{"subgroup", wire.Params{SubgroupTimeout: 100, ObjectTimeout: 60000}, nil},
		{"object property", wire.Params{ObjectTimeout: 60000}, wire.Append([]byte{2}, 100)},
		{"subgroup property", wire.Params{SubgroupTimeout: 60000}, wire.Append([]byte{6}, 100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, l, p, _ := publisher(t, zmoq.Handler{}, tc.params)
			o := zmoq.Object{Group: group, Size: uint64(len(payload)), Properties: tc.props}
			err := p.ForwardDatagram(o, payload, time.Now().Add(-time.Second))
			if err != zmoq.ErrTimeout || len(l.data) != 0 {
				t.Fatalf("late datagram: %v, bytes %x", err, l.data)
			}
			if err := p.Datagram(group, 2, payload); err != nil || !bytes.HasSuffix(l.data, payload) {
				t.Fatalf("fresh datagram: %v, bytes %x", err, l.data)
			}
		})
	}
}

func TestDatagramTimeoutOverrides(t *testing.T) {
	// A datagram can clear either track default independently. Each
	// override applies only to the datagram that carries it.
	info := zmoq.Info{Properties: string([]byte{2, 50, 4, 50})}
	_, l, p := subscribe(t, zmoq.Handler{}, wire.Params{}, info, testLimits)
	received := time.Now().Add(-time.Second)
	for i, tc := range []struct {
		props []byte
		want  error
	}{
		{[]byte{2, 0}, zmoq.ErrTimeout},
		{[]byte{6, 0}, zmoq.ErrTimeout},
		{[]byte{2, 0, 9, 2, 6, 0}, nil},
		{nil, zmoq.ErrTimeout},
	} {
		o := zmoq.Object{Group: group, ID: uint64(i), Size: uint64(len(payload)), Properties: tc.props}
		l.data = l.data[:0]
		err := p.ForwardDatagram(o, payload, received)
		if err != tc.want || err == nil && !bytes.HasSuffix(l.data, payload) || err != nil && len(l.data) != 0 {
			t.Fatalf("properties %x: got %v, bytes %x, want %v", tc.props, err, l.data, tc.want)
		}
	}
}

func TestForwardStart(t *testing.T) {
	for _, tc := range []struct {
		name string
		cap  int
		want error
	}{
		{"stream prefix only", 4, zmoq.ErrTimeout},
		{"first record byte", 5, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := zmoq.Info{Properties: string(wire.Append([]byte{4}, 60000))}
			e, l, _, g := publisherInfo(t, zmoq.Handler{}, wire.Params{}, info)
			now := time.Now()
			l.cap = tc.cap
			calls, accepted := 0, 0
			var result error
			err := g.Forward(zmoq.Object{Group: group, Size: uint64(len(payload))}, payload, now, func(n int, err error) {
				calls++
				accepted, result = n, err
			})
			if err != nil {
				t.Fatal(err)
			}
			ready, due, _ := e.Step(now)
			if ready || len(l.data) != tc.cap || calls != 0 || l.protected != 4 {
				t.Fatalf("blocked after %x, ready %v, calls %d, protected %d", l.data, ready, calls, l.protected)
			}
			late := now.Add(time.Minute)
			if tc.want == nil && !due.IsZero() || tc.want != nil && !due.Equal(late) {
				t.Fatal(due)
			}
			l.cap = 64
			e.Writable(7)
			for range 3 {
				e.Step(late)
			}
			if calls != 1 || result != tc.want {
				t.Fatal(calls, result)
			}
			if tc.want != nil {
				if accepted != 0 || l.resets != 1 || len(l.data) != tc.cap {
					t.Fatal(accepted, l.resets, l.data)
				}
			} else if accepted != len(payload) || l.resets != 0 || !bytes.HasSuffix(l.data, payload) {
				t.Fatal(accepted, l.resets, l.data)
			}
		})
	}
}

func TestSplitHeaderDeadlines(t *testing.T) {
	info := zmoq.Info{Properties: string(wire.Append([]byte{4}, 120000))}
	e, l, _, g := publisherInfo(t, zmoq.Handler{}, wire.Params{ObjectTimeout: 60000}, info)
	l.cap = 0
	header := time.Now()
	first := header.Add(-90 * time.Second)
	o := zmoq.Object{Group: group, Size: uint64(len(payload))}
	var result error
	if err := g.ForwardFrom(o, payload, first, header, func(_ int, err error) { result = err }); err != nil {
		t.Fatal(err)
	}
	// The first byte has 30 seconds left. The payload has a full minute.
	_, due, _ := e.Step(header)
	if !due.Equal(header.Add(30 * time.Second)) {
		t.Fatal(due)
	}
	l.cap = 6
	e.Writable(7)
	e.Step(header)
	_, due, _ = e.Step(header)
	if !due.Equal(header.Add(time.Minute)) {
		t.Fatal(due)
	}
	e.Step(due)
	if result != zmoq.ErrTimeout || l.resets != 1 {
		t.Fatal(result, l.resets)
	}
}

func TestRelayPropertyReservation(t *testing.T) {
	e, _, _, g := publisher(t, zmoq.Handler{}, wire.Params{})
	if err := g.Send(0, payload, func(_ int, err error) {
		if err != nil {
			t.Error(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	// Admission fixes the encoding even before the transport runs.
	if err := core.EnableRelayProperties(g); err != zmoq.ErrState {
		t.Fatalf("admitted sender returned %v", err)
	}
	e.Step(time.Now())
	if err := g.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := core.EnableRelayProperties(g); err != zmoq.ErrClosed {
		t.Fatalf("finished sender returned %v", err)
	}
}

func TestForwardHeaderLoan(t *testing.T) {
	info := zmoq.Info{Properties: string(wire.Append([]byte{4}, 60000))}
	e, l, _, g := publisherInfo(t, zmoq.Handler{}, wire.Params{}, info)
	now := time.Now()
	if err := g.Send(0, payload, func(int, error) {}); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Step(now)
	l.async = true
	calls := 0
	o := zmoq.Object{Group: group, ID: 1, Size: uint64(len(payload))}
	err := g.Forward(o, payload, now, func(n int, err error) {
		calls++
		if n != len(payload) || err != nil {
			t.Error(n, err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	ready, due, _ := e.Step(now)
	late := now.Add(time.Minute)
	e.Step(late)
	if ready || !due.IsZero() || calls != 0 || l.resets != 0 || !bytes.Equal(l.pending, []byte{0, 3}) {
		t.Fatal(ready, due, calls, l.resets, l.pending)
	}
	l.async = false
	e.Written(7, len(l.pending), nil)
	e.Step(late)
	if calls != 1 || l.resets != 0 {
		t.Fatal(calls, l.resets)
	}
}

func TestExpiredFillPrefix(t *testing.T) {
	for _, credit := range []int{0, 1, 2} {
		var fill zmoq.FetchWriter
		var closed error
		h := zmoq.Handler{
			OnFill:        func(_ zmoq.Publication, w zmoq.FetchWriter, _ zmoq.Fill) { fill = w },
			OnFetchClosed: func(_ zmoq.FetchWriter, err error) { closed = err },
		}
		info := zmoq.Info{Largest: &zmoq.Location{Group: 3}, Properties: string(wire.Append([]byte{4}, 60000))}
		e, l, _, live := publisherInfo(t, h, wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128}}, info)
		now := time.Now()
		l.cap = credit
		calls := 0
		o := zmoq.Object{Group: group, Size: uint64(len(payload))}
		err := fill.Forward(o, payload, now, func(n int, err error) {
			calls++
			if n != 0 || err != zmoq.ErrTimeout {
				t.Error(n, err)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		e.Step(now)
		late := now.Add(time.Minute)
		e.Step(late)
		if calls != 1 || len(l.data) != credit {
			t.Fatal(credit, calls, l.data)
		}
		l.cap = 64
		e.Writable(7)
		for range 3 {
			e.Step(late)
		}
		if !bytes.Equal(l.data, wire.AppendFetchHeader(nil, 0)) || calls != 1 || l.resets != 1 || l.code != 2 || closed != zmoq.ErrTimeout {
			t.Fatalf("credit %d: bytes %x, results %d, resets %d, code %d, close %v", credit, l.data, calls, l.resets, l.code, closed)
		}
		if err := live.Send(0, payload, func(int, error) {}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSubgroupKeyOwnership(t *testing.T) {
	var pubs []zmoq.Publication
	var hints int
	e, _, _ := engineWithLimits(t, true, zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			p, err := o.Accept()
			if err != nil {
				t.Fatal(err)
			}
			pubs = append(pubs, p)
		},
		OnCapacity: func(zmoq.Session) { hints++ },
	}, zmoq.Limits{Subgroups: 3})
	now := time.Now()
	for i := range uint64(2) {
		e.Remote(4*i, false)
		e.Input(4*i, wire.AppendSubscribe(nil, 2*i, track, wire.Params{Priority: 128}))
		e.Step(now)
		e.Step(now)
	}
	if len(pubs) != 2 {
		t.Fatal("publications", len(pubs))
	}
	// The first publication can use the same key. Leave a free slot
	// between it and the second publication's matching sender.
	if _, err := pubs[0].OpenSubgroup(group); err != nil {
		t.Fatal(err)
	}
	p := pubs[1]
	gap, err := p.OpenSubgroup(zmoq.Group{ID: 2})
	if err != nil {
		t.Fatal(err)
	}
	g, err := p.OpenSubgroup(group)
	if err != nil {
		t.Fatal(err)
	}
	if err := gap.Reset(); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	if _, err := p.OpenSubgroup(group); err != zmoq.ErrState {
		t.Fatal("duplicate key", err)
	}
	if err := g.Reset(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.OpenSubgroup(group); err != iox.ErrWouldBlock {
		t.Fatal("key still retiring", err)
	}
	e.Step(now)
	if _, err := p.OpenSubgroup(group); err != nil || hints != 1 {
		t.Fatal("reopen", err, hints)
	}
}

func TestPriorityAndCapacity(t *testing.T) {
	hints := 0
	e, l, p, a := publisher(t, zmoq.Handler{OnCapacity: func(zmoq.Session) { hints++ }}, wire.Params{})
	b, err := p.OpenSubgroup(zmoq.Group{ID: 2, Priority: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.OpenSubgroup(zmoq.Group{ID: 3}); err != iox.ErrWouldBlock {
		t.Fatal(err)
	}
	done := func(n int, err error) {
		if n != 3 || err != nil {
			t.Error(n, err)
		}
	}
	if err := a.Send(1, payload, done); err != nil {
		t.Fatal(err)
	}
	if err := b.Send(1, payload, done); err != nil {
		t.Fatal(err)
	}
	if err := a.Finish(); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		e.Step(time.Now())
	}
	g, _, c := wire.ParseGroup(l.data)
	if c != 0 || g.Priority != 1 || hints != 1 {
		t.Fatal(g, c, hints)
	}
	if err := a.Send(2, payload, done); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
	if _, err = p.OpenSubgroup(group); err != nil {
		t.Fatal(err)
	}
	if err := a.Reset(); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
}

func TestCallbackStartsNextObject(t *testing.T) {
	e, l, p, g := publisher(t, zmoq.Handler{}, wire.Params{})
	var count int
	var done zmoq.Result
	done = func(n int, err error) {
		if n != 3 || err != nil {
			t.Error(n, err)
		}
		count++
		if count == 1 {
			if err := g.Send(4, payload, done); err != nil {
				t.Error(err)
			}
			return
		}
		if err := g.Finish(); err != nil {
			t.Error(err)
		}
		if err := p.Finish(); err != nil {
			t.Error(err)
		}
	}
	if err := g.Send(2, payload, done); err != nil {
		t.Fatal(err)
	}
	for range 9 {
		e.Step(time.Now())
	}
	if count != 2 || !bytes.Equal(l.data[4:], []byte{2, 3, 'a', 'b', 'c', 1, 3, 'a', 'b', 'c'}) {
		t.Fatal(count, l.data)
	}
}
func TestPausedReset(t *testing.T) {
	var paused zmoq.Delivery
	ended, closed := 0, 0
	e, _, s := engine(t, false, zmoq.Handler{
		OnData: func(d zmoq.Delivery, _ []byte) int { paused = d; return 0 },
		OnEnd: func(_ zmoq.Delivery, err error) {
			if err != zmoq.ErrCanceled {
				t.Error(err)
			}
			ended++
		},
		OnClose: func(zmoq.Session, error) {
			if ended != 1 {
				t.Error(ended)
			}
			closed++
		},
	})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	if n := e.Input(7, []byte{0x58, 7, 1, 128, 0, 3, 'a'}); n != 6 {
		t.Fatal(n)
	}
	e.End(7, zmoq.ErrCanceled)
	e.End(7, nil)
	if err := paused.Resume(); err != zmoq.ErrClosed {
		t.Fatal(err)
	}
	if err := sub.Cancel(); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		e.Step(time.Now())
	}
	if ended != 1 || closed != 1 {
		t.Fatal(ended, closed)
	}
}
func TestDatagram(t *testing.T) {
	_, l, p, _ := publisher(t, zmoq.Handler{}, wire.Params{})
	if err := p.Datagram(group, 2, payload); err != nil {
		t.Fatal(err)
	}
	if err := p.Datagram(group, 3, make([]byte, 1200)); err != zmoq.ErrLimit {
		t.Fatal(err)
	}
	got := 0
	e, _, s := engine(t, false, zmoq.Handler{OnDatagram: func(_ zmoq.Subscription, h zmoq.Object, p []byte) {
		if h.ID != 2 || h.Size != 3 || !bytes.Equal(p, payload) {
			t.Error(h, p)
		}
		got++
	}})
	if _, err := s.Subscribe(track); err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Step(time.Now())
	e.Datagram(l.data)
	e.Input(0, []byte{4, 2, 0, 0})
	e.Datagram(l.data)
	if got != 1 {
		t.Fatal(got)
	}
}

func TestUnsupportedRequest(t *testing.T) {
	var offered bool
	e, _, _ := engine(t, true, zmoq.Handler{OnSubscribe: func(zmoq.Offer, zmoq.Track) { offered = true }})
	e.Remote(0, false)
	e.Input(0, wire.AppendSubscribe(nil, 0, zmoq.Track{Namespace: []string{".session"}, Name: "x"}, wire.Params{Priority: 128}))
	e.End(0, nil)
	for range 4 {
		e.Step(time.Now())
	}
	if offered {
		t.Fatal("reserved track reached application")
	}
}

func TestSetupError(t *testing.T) {
	var code uint64
	l := &link{uni: 2}
	e, err := core.New(core.Opening{}, zmoq.Config{Handler: zmoq.Handler{OnOpenError: func(err error) { code = err.(*zmoq.Error).Code }}}, l)
	if err != nil {
		t.Fatal(err)
	}
	e.Remote(3, true)
	e.Input(3, wire.AppendSetup(nil, "/invalid", ""))
	e.Step(time.Now())
	if code != uint64(wire.InvalidPath) || l.code != code {
		t.Fatal(code, l.code)
	}
}
