// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package bindingtest

import (
	"context"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/localcert"
)

// ActiveTimeout waits for the first object and the peer's update response.
// Both endpoints share one owner, so the publisher can forward the next
// object on the same stream immediately after that response.
func ActiveTimeout(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Error(err)
			cancel()
		}
	}
	group := zmoq.Group{ID: 1, Priority: 128, First: true}
	var stream zmoq.Subgroup
	server := zmoq.Config{Handler: zmoq.Handler{
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			p, err := o.Accept()
			check(err)
			stream, err = p.OpenSubgroup(group)
			check(err)
			check(stream.Send(0, []byte("a"), func(_ int, err error) { check(err) }))
		},
	}}
	results := 0
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			_, err := s.Subscribe(zmoq.Track{Namespace: []string{"demo"}, Name: "v"})
			check(err)
		},
		OnEnd: func(d zmoq.Delivery, err error) {
			check(err)
			check(d.Subscription().Update(zmoq.Update{ObjectTimeout: new(uint64(100))}))
		},
		OnUpdated: func(s zmoq.Subscription, _ zmoq.Info, err error) {
			check(err)
			if s.Options().ObjectTimeout != 100 {
				t.Error("missing timeout update")
			}
			old := time.Now().Add(-time.Second)
			check(stream.Forward(zmoq.Object{Group: group, ID: 1, Size: 1}, []byte("b"), old, func(n int, err error) {
				results++
				if n != 0 || err != zmoq.ErrTimeout {
					t.Error("expired object", n, err)
				}
				cancel()
			}))
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	if err := start(tc, server, client).Run(ctx); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if results != 1 {
		t.Fatal("send results", results)
	}
}

// FillCapacity holds the only sender while the subscriber requests history.
// The rejected change must precede the terminal publication result.
func FillCapacity(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Error(err)
			cancel()
		}
	}
	server := zmoq.Config{
		Limits: zmoq.Limits{Subgroups: 1},
		Handler: zmoq.Handler{
			OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
				p, err := o.AcceptAt(zmoq.Location{Group: 3})
				check(err)
				_, err = p.OpenSubgroup(zmoq.Group{ID: 4, Priority: 128})
				check(err)
			},
			OnChange: func(zmoq.Publication, zmoq.Options) { t.Error("applied rejected change") },
			OnFill:   func(zmoq.Publication, zmoq.FetchWriter, zmoq.Fill) { t.Error("started rejected fill") },
		},
	}
	var updates, ends int
	var answer, terminal error
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			_, err := s.Subscribe(zmoq.Track{Namespace: []string{"demo"}, Name: "v"})
			check(err)
		},
		OnSubscribed: func(s zmoq.Subscription, err error) {
			check(err)
			check(s.Update(zmoq.Update{Priority: new(byte(9)), Fill: &zmoq.Fill{Priority: 128}}))
		},
		OnUpdated: func(s zmoq.Subscription, _ zmoq.Info, err error) {
			updates++
			answer = err
			if s.Options().Priority != 128 || ends != 0 {
				t.Error(s.Options(), ends)
			}
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			ends++
			terminal = err
			cancel()
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	if err := start(tc, server, client).Run(ctx); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if e, ok := answer.(*zmoq.Error); !ok || e.Scope != "request" || e.Code != 9 || updates != 1 {
		t.Fatal(updates, answer)
	}
	if e, ok := terminal.(*zmoq.Error); !ok || e.Scope != "publication" || e.Code != 8 || ends != 1 {
		t.Fatal(ends, terminal)
	}
}

// FetchReset waits for acceptance and the first object before resetting.
func FetchReset(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	var writer zmoq.FetchWriter
	var data, terminal error
	var accepted, delivered, sent bool
	reset := func() {
		if accepted && delivered && sent {
			Check(t, writer.ResetWith(0x12))
		}
	}
	server := zmoq.Config{Handler: zmoq.Handler{
		OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
			var err error
			writer, err = o.AcceptFetch(zmoq.Info{Largest: &zmoq.Location{Group: 1, Object: 2}})
			Check(t, err)
			obj := zmoq.Object{Group: zmoq.Group{ID: 1, Priority: 128}}
			Check(t, writer.Send(obj, []byte("A"), func(_ int, err error) {
				Check(t, err)
				sent = true
				reset()
			}))
		},
	}}
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			_, err := s.Fetch(zmoq.Track{Namespace: []string{"demo"}, Name: "v"}, zmoq.Options{Priority: 128})
			Check(t, err)
		},
		OnSubscribed: func(_ zmoq.Subscription, err error) {
			Check(t, err)
			accepted = true
			reset()
		},
		OnEnd: func(_ zmoq.Delivery, err error) {
			Check(t, err)
			delivered = true
			reset()
		},
		OnFetchEnd: func(_ zmoq.Subscription, _ uint64, err error) { data = err },
		OnDone: func(_ zmoq.Subscription, err error) {
			terminal = err
			cancel()
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	if err := start(tc, server, client).Run(ctx); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	for _, err := range []error{data, terminal} {
		if e, ok := err.(*zmoq.Error); !ok || e.Scope != "stream" || e.Code != 0x12 {
			t.Fatalf("data %T %v, terminal %T %v", data, data, terminal, terminal)
		}
	}
}

// FetchRejection changes a running FETCH after the first object arrives.
// The request error and data reset can cross in flight.
func FetchRejection(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Error(err)
			cancel()
		}
	}
	var decisions, updates, ends int
	var closed, answer, terminal error
	server := zmoq.Config{Handler: zmoq.Handler{
		Authorize: func(zmoq.Session, zmoq.Track, []zmoq.Token) bool {
			decisions++
			return decisions == 1
		},
		OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
			w, err := o.AcceptFetch(zmoq.Info{Largest: &zmoq.Location{Group: 1, Object: 2}})
			check(err)
			obj := zmoq.Object{Group: zmoq.Group{ID: 1, Priority: 128}}
			check(w.Send(obj, []byte("A"), func(_ int, err error) { check(err) }))
		},
		OnFetchClosed: func(_ zmoq.FetchWriter, err error) { closed = err },
	}}
	var sub zmoq.Subscription
	var accepted, delivered bool
	change := func() {
		if accepted && delivered {
			check(sub.Update(zmoq.Update{Priority: new(byte(37))}))
		}
	}
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			var err error
			sub, err = s.Fetch(zmoq.Track{Namespace: []string{"demo"}, Name: "v"}, zmoq.Options{Priority: 128})
			check(err)
		},
		OnSubscribed: func(_ zmoq.Subscription, err error) {
			check(err)
			accepted = true
			change()
		},
		OnEnd: func(_ zmoq.Delivery, err error) {
			check(err)
			delivered = true
			change()
		},
		OnUpdated: func(_ zmoq.Subscription, _ zmoq.Info, err error) {
			updates++
			answer = err
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			ends++
			terminal = err
			cancel()
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	if err := start(tc, server, client).Run(ctx); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if decisions != 2 || closed != zmoq.ErrDenied || updates != 1 || ends != 1 || answer != terminal {
		t.Fatalf("decisions %d, closed %v, updates %d (%v), ends %d (%v)", decisions, closed, updates, answer, ends, terminal)
	}
	if e, ok := answer.(*zmoq.Error); !ok || e.Scope != "request" || e.Code != 1 {
		t.Fatal(answer)
	}
}

// Requests exercises independent request and data FINs on one owner.
func Requests(t *testing.T, start Start) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	tr := zmoq.Track{Namespace: []string{"demo", "cam"}, Name: "v"}
	last := zmoq.Location{Group: 7, Object: 4}
	info := zmoq.Info{Largest: &last, Properties: string([]byte{14, 32})}
	var status, fetch, fill, live, pushed, ns, skipped, announced bool
	var bytes, markers, updates int
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Errorf("request: %v", err)
			cancel()
		}
	}
	finish := func() {
		if status && fetch && fill && live && pushed && ns && skipped && updates == 2 && announced {
			cancel()
		}
	}
	sent := func(n int, err error) {
		check(err)
		if n != 3 {
			t.Error("send count", n)
		}
	}
	write := func(w zmoq.FetchWriter) {
		check(w.Send(zmoq.Object{Group: zmoq.Group{ID: 7, Priority: 32}, ID: 4, Properties: []byte{120, 1}}, []byte("old"), func(n int, err error) {
			sent(n, err)
			if err == nil {
				check(w.Mark(zmoq.EndGroup, last, func(_ int, err error) { check(err) }))
				check(w.Finish())
			}
		}))
	}
	publish := func(p zmoq.Publication) {
		g, err := p.OpenSubgroup(zmoq.Group{ID: 8, Priority: 32, First: true, EndGroup: true, WithProperties: true})
		check(err)
		check(g.SendObject(0, 0, []byte{120, 1}, []byte("new"), sent))
		check(g.Finish())
		check(p.Finish())
	}
	server := zmoq.Config{Handler: zmoq.Handler{
		OnStatus:    func(o zmoq.Offer, _ zmoq.Track) { check(o.Respond(info)) },
		OnFetch:     func(o zmoq.Offer, _ zmoq.Track) { w, err := o.AcceptFetch(info); check(err); write(w) },
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) { _, err := o.AcceptInfo(info); check(err) },
		OnFill:      func(_ zmoq.Publication, w zmoq.FetchWriter, _ zmoq.Fill) { write(w) },
		OnChange: func(p zmoq.Publication, o zmoq.Options) {
			if o.Priority != 99 {
				t.Error("subscription priority", o.Priority)
			}
			check(p.Notify())
			if !o.Paused {
				publish(p)
			}
		},
		OnWatch: func(o zmoq.Offer, kind zmoq.WatchKind, _ []string) {
			w, err := o.AcceptWatch()
			check(err)
			switch kind {
			case zmoq.SubscribeNamespace:
				check(w.Announce(tr.Namespace))
				check(w.Remove(tr.Namespace))
				check(w.Finish())
			case zmoq.SubscribeTracks:
				check(w.Skip(zmoq.Track{Namespace: tr.Namespace, Name: "a"}))
				_, err = w.Publish(tr, info)
				check(err)
			}
		},
		OnPublished: func(p zmoq.Publication, err error) {
			check(err)
			if err == nil {
				publish(p)
			}
		},
	}}
	var history, stream, push zmoq.Subscription
	var watch zmoq.Watch
	client := zmoq.Config{Handler: zmoq.Handler{
		OnReady: func(s zmoq.Session) {
			var err error
			_, err = s.TrackStatus(tr, zmoq.Options{})
			check(err)
			history, err = s.Fetch(tr, zmoq.Options{Priority: 100, Filter: zmoq.Filter{Mode: zmoq.From, Start: last}})
			check(err)
			stream, err = s.SubscribeWith(tr, zmoq.Options{Priority: 128, Paused: true})
			check(err)
			_, err = s.SubscribeNamespace([]string{"demo"})
			check(err)
			watch, err = s.SubscribeTracks([]string{"demo"}, zmoq.Options{Priority: 128})
			check(err)
			_, err = s.PublishNamespace([]string{"other"})
			check(err)
		},
		OnTrackStatus: func(_ zmoq.Watch, i zmoq.Info, err error) {
			check(err)
			status = i.Largest != nil && *i.Largest == last && i.Properties == info.Properties
			finish()
		},
		OnWatching: func(w zmoq.Watch, err error) {
			check(err)
			if w.Kind() == zmoq.PublishNamespace {
				announced = true
			}
			finish()
		},
		OnNamespace: func(_ zmoq.Watch, p []string, add bool) {
			if len(p) != 2 || p[1] != "cam" {
				t.Error(p)
			}
			ns = !add
			finish()
		},
		OnSkipped: func(w zmoq.Watch, t zmoq.Track) { skipped = w == watch && t.Name == "a"; finish() },
		OnPublish: func(o zmoq.Offer, _ zmoq.Track, i zmoq.Info) {
			if o.Parent() != watch || i.Properties != info.Properties {
				t.Error("publication state")
			}
			var err error
			push, err = o.AcceptPublish()
			check(err)
		},
		OnSubscribed: func(s zmoq.Subscription, err error) {
			check(err)
			if s == stream {
				check(s.Update(zmoq.Update{Priority: new(byte(99))}))
			}
		},
		OnUpdated: func(s zmoq.Subscription, _ zmoq.Info, err error) {
			check(err)
			updates++
			if s != stream || s.Options().Paused != (updates == 1) {
				t.Error("unexpected update", updates, s.Options())
			}
			if updates == 1 {
				check(s.Update(zmoq.Update{Paused: new(false), Fill: &zmoq.Fill{Priority: 128, Filter: zmoq.Filter{Mode: zmoq.From, Start: last}}}))
			}
			finish()
		},
		OnObject: func(d zmoq.Delivery, m zmoq.Object) {
			if len(m.Properties) != 2 || m.Size != 3 {
				t.Error(m)
			}
			if m.Fetch && d.Subscription() == stream {
				fill = true
			}
		},
		OnData: func(_ zmoq.Delivery, p []byte) int { bytes += len(p); return len(p) },
		OnMarker: func(_ zmoq.Subscription, _ uint64, l zmoq.Location, m zmoq.Marker) {
			if m == zmoq.EndGroup && l == last {
				markers++
			}
		},
		OnDone: func(s zmoq.Subscription, err error) {
			check(err)
			switch s {
			case history:
				fetch = true
			case stream:
				live = true
			case push:
				pushed = true
			}
			finish()
		},
	}}
	tc, err := localcert.New(Host)
	Check(t, err)
	err = start(tc, server, client).Run(ctx)
	if err != nil && err != context.Canceled || ctx.Err() != context.Canceled || bytes != 12 || markers != 2 {
		t.Fatalf("%v: status %v fetch %v fill %v live %v push %v ns %v skipped %v updates %d announced %v bytes %d markers %d", err, status, fetch, fill, live, pushed, ns, skipped, updates, announced, bytes, markers)
	}
}
