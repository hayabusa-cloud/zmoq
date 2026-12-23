// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package core_test

import (
	"slices"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/core"
	"code.hybscloud.com/zmoq/internal/wire"
)

func TestTrackOrderAndFill(t *testing.T) {
	for _, tc := range []struct {
		name        string
		force, fill bool
		want        uint64
	}{{"publisher preference", false, false, 2}, {"subscriber preference", true, false, 1}, {"fill within group", false, true, wire.FetchStream}} {
		t.Run(tc.name, func(t *testing.T) {
			var pub zmoq.Publication
			var fill zmoq.FetchWriter
			e, l, _ := engine(t, true, zmoq.Handler{
				OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
					var err error
					pub, err = o.AcceptInfo(zmoq.Info{Properties: string([]byte{34, 2}), Largest: &zmoq.Location{Group: 2, Object: 4}})
					if err != nil {
						t.Fatal(err)
					}
				},
				OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, _ zmoq.Fill) { fill = w },
			})
			m := wire.Message{Track: track, Params: wire.Params{Priority: 128}}
			if tc.force {
				m.Present = wire.Order
			}
			if tc.fill {
				m.Params.Fill = &wire.Params{Priority: 128}
			}
			e.Remote(0, false)
			e.Input(0, wire.AppendMessage(nil, wire.Subscribe, m))
			e.Step(time.Now())
			e.Step(time.Now())
			done := func(int, error) {}
			send := func(id uint64) {
				g, err := pub.OpenSubgroup(zmoq.Group{ID: id, Priority: 128})
				if err != nil {
					t.Fatal(err)
				}
				if err := g.Send(5, payload, done); err != nil {
					t.Fatal(err)
				}
			}
			if tc.fill {
				// The live subgroup has a lower subgroup ID, yet the fill
				// wins at equal priority in the same group.
				send(2)
				if err := fill.Send(zmoq.Object{Group: zmoq.Group{ID: 2, Priority: 128, Subgroup: 1}}, payload, done); err != nil {
					t.Fatal(err)
				}
			} else {
				send(1)
				send(2)
			}
			e.Step(time.Now())
			if tc.fill {
				if k, _ := wire.Read(l.data); k != wire.FetchStream {
					t.Fatalf("live before fill %x", l.data)
				}
				return
			}
			g, _, c := wire.ParseGroup(l.data)
			if c != 0 || g.Group != tc.want {
				t.Fatalf("first group %d, want %d", g.Group, tc.want)
			}
		})
	}
}

func TestFillHandoffOrder(t *testing.T) {
	// The fill is for group 7. Use its own subgroup ID to distinguish
	// its handoff from live data in the same group.
	const fill = 70
	for _, tc := range []struct {
		name     string
		live     []uint64
		priority byte
		want     []uint64
	}{
		{"opposite orders", []uint64{8}, 128, []uint64{8, fill}},
		{"higher publisher priority", []uint64{8}, 127, []uint64{fill, 8}},
		{"lower publisher priority", []uint64{7}, 129, []uint64{7, fill}},
		{"same group and later live group", []uint64{8, 7}, 128, []uint64{fill, 7, 8}},
		{"live groups on both sides", []uint64{8, 6}, 128, []uint64{6, 8, fill}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writer zmoq.FetchWriter
			var got []uint64
			h := zmoq.Handler{
				OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, _ zmoq.Fill) { writer = w },
				Allow: func(a zmoq.Attempt) bool {
					got = append(got, a.Group.Subgroup)
					return true
				},
			}
			params := wire.Params{Priority: 128, Fill: &wire.Params{Priority: 128, Descending: true}}
			e, _, pub := subscribe(t, h, params, zmoq.Info{Largest: &zmoq.Location{Group: 7, Object: 4}}, zmoq.Limits{Subgroups: 3})
			done := func(n int, err error) {
				if n != len(payload) || err != nil {
					t.Fatal(n, err)
				}
			}
			for _, id := range tc.live {
				g, err := pub.OpenSubgroup(zmoq.Group{ID: id, Subgroup: id, Priority: 128})
				if err != nil {
					t.Fatal(err)
				}
				if err := g.Send(5, payload, done); err != nil {
					t.Fatal(err)
				}
			}
			o := zmoq.Object{Group: zmoq.Group{ID: 7, Subgroup: fill, Priority: tc.priority}, ID: 4}
			if err := writer.Send(o, payload, done); err != nil {
				t.Fatal(err)
			}
			for range 2 { // Header and payload are separate attempts.
				got = got[:0]
				e.Step(time.Now())
				if !slices.Equal(got, tc.want) {
					t.Fatalf("handoffs %v, want %v", got, tc.want)
				}
			}
		})
	}
}

func TestPublishFillSnapshot(t *testing.T) {
	last := zmoq.Location{Group: 7, Object: 4}
	maximum := zmoq.Location{Group: ^uint64(0), Object: ^uint64(0)}
	live := zmoq.Group{ID: 8, Priority: 128}
	for _, tc := range []struct {
		name     string
		last     *zmoq.Location
		mode     byte
		abort    bool
		wantFill bool
	}{
		{name: "finish", last: &last, wantFill: true},
		{name: "no history"},
		{name: "abort", last: &last, abort: true},
		{name: "next at maximum", last: &maximum, mode: zmoq.Next},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var published, filled bool
			var results int
			e, _, s := engine(t, false, zmoq.Handler{
				OnPublished: func(p zmoq.Publication, err error) {
					if err != nil {
						t.Fatal(err)
					}
					if err := p.Datagram(live, 0, payload); err != nil {
						t.Fatal(err)
					}
					if tc.abort {
						err = p.Abort(3, "")
					} else {
						err = p.Finish()
					}
					if err != nil {
						t.Fatal(err)
					}
					published = true
				},
				OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, f zmoq.Fill) {
					if !published || filled || !tc.wantFill {
						t.Fatal("unexpected fill", f.Filter)
					}
					filled = true
					if pos, ok := w.Largest(); !ok || pos != last {
						t.Fatal("fill snapshot moved with live delivery", pos, ok)
					}
					if f.Filter != (zmoq.Filter{Mode: zmoq.Between, End: last}) {
						t.Fatal("fill moved with live delivery", f.Filter)
					}
					done := func(n int, err error) {
						if err != nil || n != len(payload) {
							t.Fatal(n, err)
						}
						results++
					}
					if err := w.Send(zmoq.Object{Group: live}, payload, done); err != zmoq.ErrFiltered {
						t.Fatal("live object admitted to fill", err)
					}
					end := zmoq.Object{Group: zmoq.Group{ID: last.Group, Priority: 128}, ID: last.Object}
					if err := w.Send(end, payload, done); err != nil {
						t.Fatal(err)
					}
					if err := w.Finish(); err != nil {
						t.Fatal(err)
					}
				},
			})
			opts := zmoq.Options{Priority: 128, Fill: &zmoq.Fill{Priority: 128, Filter: zmoq.Filter{Mode: tc.mode}}}
			if _, err := s.Publish(track, zmoq.Info{Largest: tc.last}, opts); err != nil {
				t.Fatal(err)
			}
			e.Step(time.Now())
			e.Input(0, wire.AppendMessage(nil, wire.RequestOK, wire.Message{Params: wire.Params{Priority: 128}}))
			for range 3 { // Header, payload and FIN.
				if ready, _, _ := e.Step(time.Now()); !ready {
					break
				}
			}
			if !published || filled != tc.wantFill || filled && results != 1 {
				t.Fatal("published", published, "filled", filled, "results", results)
			}
		})
	}
}

func TestUpdateFillInheritance(t *testing.T) {
	start := zmoq.Location{Group: 7, Object: 1}
	last := zmoq.Location{Group: 9, Object: 2}
	// The local encoder spells out all three scalar settings. Independent
	// wire vectors distinguish an empty block from explicit defaults.
	for _, tc := range []struct {
		name       string
		update     []byte
		priority   byte
		descending bool
		start      zmoq.Location
	}{
		{"omitted", []byte{2, 4, 2, 1, 35, 0}, 17, true, start},
		{"new priority", []byte{2, 6, 2, 2, 32, 33, 3, 0}, 33, true, start},
		{"new start", []byte{2, 8, 2, 2, 33, 2, 8, 0, 2, 0}, 17, true, zmoq.Location{Group: 8}},
		{"explicit defaults", []byte{2, 10, 2, 1, 35, 3, 32, 128, 1, 0, 1, 1}, 128, false, zmoq.Location{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fill zmoq.Fill
			var writer zmoq.FetchWriter
			e, _, _ := engine(t, true, zmoq.Handler{
				OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
					if _, err := o.AcceptAt(last); err != nil {
						t.Fatal(err)
					}
				},
				OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, f zmoq.Fill) { writer, fill = w, f },
			})
			e.Remote(8, false)
			e.Input(8, wire.AppendSubscribe(nil, 0, track, wire.Params{
				Priority: 17, Descending: true, Filter: wire.Filter{Mode: zmoq.From, Start: start},
			}))
			e.Step(time.Now())
			e.Step(time.Now())
			e.Input(8, tc.update)
			want := zmoq.Filter{Mode: zmoq.Between, Start: tc.start, End: last}
			if id, ok := writer.ID(); !ok || id != 2 || fill.Priority != tc.priority || fill.Descending != tc.descending || fill.Filter != want {
				t.Fatal(id, ok, fill)
			}
			var wantErr error
			if tc.start.Group > group.ID {
				wantErr = zmoq.ErrFiltered
			}
			if err := writer.Send(zmoq.Object{Group: group}, payload, func(int, error) {}); err != wantErr {
				t.Fatal("group 1 admission", err)
			}
		})
	}
}

func TestFillTrackOrder(t *testing.T) {
	info := zmoq.Info{Largest: &zmoq.Location{Group: 2}, Properties: string([]byte{34, 2})}
	// Neither the subscription nor the fill specifies an order.
	for _, msg := range [][]byte{
		{wire.Subscribe, 9, 0, 1, 1, 's', 1, 'v', 1, 35, 0},
		append(wire.Append(nil, wire.SubscribeTracks), 7, 0, 1, 1, 's', 1, 35, 0),
	} {
		var descending bool
		e, _, _ := engine(t, true, zmoq.Handler{
			OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
				if _, err := o.AcceptInfo(info); err != nil {
					t.Fatal(err)
				}
			},
			OnWatch: func(o zmoq.Offer, _ zmoq.WatchKind, _ []string) {
				w, err := o.AcceptWatch()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Publish(track, info); err != nil {
					t.Fatal(err)
				}
			},
			OnFill: func(_ zmoq.Publication, _ zmoq.FetchWriter, f zmoq.Fill) { descending = f.Descending },
		})
		e.Remote(0, false)
		e.Input(0, msg)
		e.Step(time.Now())
		e.Step(time.Now())
		if msg[0] != wire.Subscribe {
			e.Input(1, []byte{7, 1, 0})
		}
		if !descending {
			t.Fatalf("fill did not inherit track order for %x", msg)
		}
	}
}

func TestWatchFilterSets(t *testing.T) {
	equal := func(kind, set byte, property, value uint64) wire.RangeFilter {
		return wire.RangeFilter{Kind: kind, Set: set, Property: property, Ranges: []wire.Range{{Start: value, End: value}}}
	}
	a := equal(zmoq.FilterTrackProperty, 0, 2, 1000)
	b := equal(zmoq.FilterTrackProperty, 255, 2, 2000)
	x := equal(zmoq.FilterObject, 0, 0, 0)
	y := equal(zmoq.FilterObject, 255, 0, 1)
	for _, tc := range []struct {
		name  string
		fs    wire.Filters
		value uint64
	}{
		{"first set", wire.Filters{a, x, b, y}, 1000},
		{"last set", wire.Filters{a, x, b, y}, 2000},
		{"no track matches", wire.Filters{a, x, b, y}, 3000},
		{"object only alternative", wire.Filters{a, x, y}, 2000},
		{"track only alternative", wire.Filters{a, x, b}, 2000},
		{"two track conditions", wire.Filters{a, equal(zmoq.FilterTrackProperty, 0, 4, 20), x, y}, 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var watch zmoq.Watch
			var fill zmoq.Fill
			e, _, _ := engine(t, true, zmoq.Handler{
				OnWatch: func(o zmoq.Offer, _ zmoq.WatchKind, _ []string) {
					var err error
					if watch, err = o.AcceptWatch(); err != nil {
						t.Fatal(err)
					}
				},
				OnFill: func(_ zmoq.Publication, _ zmoq.FetchWriter, f zmoq.Fill) { fill = f },
			})
			e.Remote(0, false)
			e.Input(0, wire.AppendMessage(nil, wire.SubscribeTracks, wire.Message{
				Track:  wire.Track{Namespace: track.Namespace},
				Params: wire.Params{Priority: 128, Filters: &tc.fs, Fill: &wire.Params{Priority: 128}},
			}))
			now := time.Now()
			e.Step(now)
			props := wire.Append([]byte{2}, tc.value)
			info := zmoq.Info{Properties: string(props), Largest: &zmoq.Location{Group: 1, Object: 2}}
			// These sets only select IDs 0 and 1 or admit all objects.
			selected := tc.fs.Match(0, 0, 128, false, nil, props) || tc.fs.Match(0, 1, 128, false, nil, props)
			if watch.Matches(track, info) != selected {
				t.Fatal("unexpected watch selection")
			}
			p, err := watch.Publish(track, info)
			if !selected {
				if err != zmoq.ErrFiltered {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			e.Step(now)
			e.Input(1, []byte{7, 1, 0})
			e.Step(now)
			if fill.Priority != 128 || len(watch.Options().Filters) != len(tc.fs) {
				t.Fatal("missing fill or changed watch filters")
			}
			for id := range uint64(3) {
				want := tc.fs.Match(0, id, 128, false, nil, props)
				live := p.Matches(zmoq.Object{Group: group, ID: id})
				history := fill.Filters.Match(0, id, 128, false, nil, nil)
				if live != want || history != want {
					t.Errorf("object %d: live %v, fill %v, want %v", id, live, history, want)
				}
			}
		})
	}
}

func TestFillFilterOverrides(t *testing.T) {
	base := wire.Filters{
		{Kind: zmoq.FilterObject, Ranges: []wire.Range{{Start: 1, End: 2}}},
		{Kind: zmoq.FilterPriority, Ranges: []wire.Range{{Start: 5, End: 5}}},
	}
	overrides := wire.Filters{{Kind: zmoq.FilterPriority, Ranges: []wire.Range{{Start: 128, End: 128}}}}
	var writer zmoq.FetchWriter
	var fill zmoq.Fill
	h := zmoq.Handler{OnFill: func(_ zmoq.Publication, w zmoq.FetchWriter, f zmoq.Fill) { writer, fill = w, f }}
	p := wire.Params{Priority: 128, Filters: &base, Fill: &wire.Params{Priority: 128, Filters: &overrides}}
	subscribe(t, h, p, zmoq.Info{Largest: &zmoq.Location{Group: 1, Object: 2}}, testLimits)
	if len(fill.Filters) != 2 {
		t.Fatal(fill.Filters)
	}
	done := func(int, error) {}
	if err := writer.Send(zmoq.Object{Group: group}, payload, done); err != zmoq.ErrFiltered {
		t.Fatal("inherited object filter", err)
	}
	if err := writer.Send(zmoq.Object{Group: group, ID: 1}, payload, done); err != nil {
		t.Fatal("overridden priority filter", err)
	}
}

func TestFillRangeLimit(t *testing.T) {
	var s zmoq.Session
	h := zmoq.Handler{OnReady: func(session zmoq.Session) { s = session }}
	e, err := core.New(core.Opening{}, zmoq.Config{Handler: h, Limits: testLimits}, &link{uni: 2})
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Remote(3, true)
	e.Input(3, wire.AppendSettings(nil, "", "", 1))
	first := zmoq.Filters{{Kind: zmoq.FilterObject, Ranges: []zmoq.Range{{Start: 1, End: 2}}}}
	other := zmoq.Filters{{Kind: zmoq.FilterPriority, Ranges: []zmoq.Range{{Start: 1, End: 2}}}}
	opts := zmoq.Options{Priority: 128, Filters: first, Fill: &zmoq.Fill{Filters: other}}
	if _, err := s.SubscribeWith(track, opts); err != zmoq.ErrLimit {
		t.Fatal("initial fill exceeds range limit", err)
	}
	opts.Fill = nil
	sub, err := s.SubscribeWith(track, opts)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	if err := sub.Update(zmoq.Update{Fill: &zmoq.Fill{Filters: other}}); err != zmoq.ErrState {
		t.Fatal("update exceeds range limit", err)
	}
	if err := sub.Update(zmoq.Update{Fill: &zmoq.Fill{Filters: first}}); err != nil {
		t.Fatal("replacement counts once", err)
	}
}

func TestUpdateFillSnapshot(t *testing.T) {
	e, _, s := engine(t, false, zmoq.Handler{
		OnDone: func(_ zmoq.Subscription, err error) { t.Fatalf("subscription ended: %v", err) },
	})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	e.Step(time.Now())
	e.Input(0, []byte{4, 2, 7, 0})
	// A newer datagram overtakes each response. Empty fills must not
	// exhaust the two slots for outstanding fill streams.
	for id := byte(1); id <= 3; id++ {
		start := zmoq.Location{Group: uint64(id)}
		fill := zmoq.Fill{Priority: 128, Filter: zmoq.Filter{Mode: zmoq.From, Start: start}}
		if err := sub.Update(zmoq.Update{Fill: &fill}); err != nil {
			t.Fatal(err)
		}
		e.Step(time.Now())
		e.Datagram([]byte{0, 7, id, 0, 128, 42})
		last := wire.Location{Group: start.Group - 1}
		ok := wire.Message{Params: wire.Params{Priority: 128, Largest: &last}}
		e.Input(0, wire.AppendMessage(nil, wire.RequestOK, ok))
		e.Step(time.Now())
		if got, known := sub.Largest(); !known || got != start {
			t.Fatal("live maximum", got, known)
		}
	}
}

func TestDeadlineAndLargest(t *testing.T) {
	var done int
	e, _, s := engine(t, false, zmoq.Handler{
		OnDone: func(_ zmoq.Subscription, err error) {
			if err != zmoq.ErrTimeout {
				t.Fatal(err)
			}
			done++
		},
	})
	sub, err := s.Subscribe(track)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	due := now.Add(time.Minute)
	if err := sub.SetDeadline(due); err != nil {
		t.Fatal(err)
	}
	e.Step(now)
	e.Input(0, []byte{4, 2, 7, 0})
	e.Remote(7, true)
	e.Input(7, []byte{16, 7, 4, 128, 3, 1, 42})
	e.Datagram([]byte{0, 7, 3, 1, 128, 1})
	if loc, ok := sub.Largest(); !ok || loc != (zmoq.Location{Group: 4, Object: 3}) {
		t.Fatal(loc, ok)
	}
	e.Datagram([]byte{0, 7, 5, 2, 128, 1})
	if loc, ok := sub.Largest(); !ok || loc != (zmoq.Location{Group: 5, Object: 2}) {
		t.Fatal(loc, ok)
	}
	if _, d, _ := e.Step(now); !due.Equal(d) {
		t.Fatal(d)
	}
	if err := sub.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, d, _ := e.Step(due); !d.IsZero() || done != 0 {
		t.Fatal(d, done)
	}
	if err := sub.SetDeadline(due); err != nil {
		t.Fatal(err)
	}
	e.Step(due)
	e.Step(due)
	if done != 1 || sub.SetDeadline(now) != zmoq.ErrClosed {
		t.Fatal(done)
	}
}
