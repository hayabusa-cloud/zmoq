// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && !android && (amd64 || arm64 || riscv64 || loong64)

package native_test

import (
	"context"
	"testing"
	"time"

	"code.hybscloud.com/zmoq"
	"code.hybscloud.com/zmoq/internal/bindingtest"
	"code.hybscloud.com/zmoq/internal/localcert"
	"code.hybscloud.com/zmoq/native"
	"code.hybscloud.com/zmoq/relay"
)

func TestBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := native.NewBinding(native.Options{Connections: 4})
	bindingtest.Check(t, err)
	rt := bindingtest.Runtime(t, b.Middleware(), b.BindFD)
	tc, err := localcert.New(bindingtest.Host)
	bindingtest.Check(t, err)
	grant := func(_ zmoq.Session, t zmoq.Track) bool { return len(t.Namespace) > 0 && t.Namespace[0] == "demo" }
	r, err := relay.New(relay.Options{Authorize: grant, AuthorizePublish: grant})
	bindingtest.Check(t, err)
	for range 2 {
		op, err := b.Prepare(native.Config{Server: true, TLS: tc, Session: zmoq.Config{Handler: r.Handler()}})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Accept(op))
	}
	dial := func(h zmoq.Handler) {
		op, err := b.Prepare(native.Config{TLS: tc, Session: zmoq.Config{Handler: h}})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Dial(b.LocalAddr(), op))
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Error(err)
			cancel()
		}
	}
	tr := zmoq.Track{Namespace: []string{"demo", "relay"}, Name: "cam"}
	info := zmoq.Info{Largest: &zmoq.Location{Group: 1, Object: 0}, Properties: string([]byte{14, 33})}
	props := []byte{120, 42}
	sent := func(n int, err error) {
		check(err)
		if n != 3 {
			t.Error(n)
		}
	}
	var announced zmoq.Watch
	dial(zmoq.Handler{
		OnReady:    func(s zmoq.Session) { var err error; announced, err = s.PublishNamespace(tr.Namespace); check(err) },
		OnWatching: func(_ zmoq.Watch, err error) { check(err) },
		OnStatus:   func(o zmoq.Offer, _ zmoq.Track) { check(o.Respond(info)) },
		OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
			p, err := o.AcceptInfo(info)
			check(err)
			g, err := p.OpenSubgroup(zmoq.Group{ID: 2, Priority: 33, WithProperties: true, EndGroup: true})
			check(err)
			check(g.SendObject(0, 0, props, []byte("new"), sent))
			check(g.Finish())
			check(p.Finish())
		},
		OnFetch: func(o zmoq.Offer, _ zmoq.Track) {
			w, err := o.AcceptFetch(info)
			check(err)
			check(w.Send(zmoq.Object{Group: zmoq.Group{ID: 1, Priority: 33}, Properties: props}, []byte("old"), sent))
			check(w.Finish())
		},
	})
	var past, live zmoq.Subscription
	var n int
	var withdrawn bool
	var now, old []byte
	dial(zmoq.Handler{
		OnReady:    func(s zmoq.Session) { _, err := s.SubscribeNamespace([]string{"demo"}); check(err) },
		OnWatching: func(_ zmoq.Watch, err error) { check(err) },
		OnNamespace: func(w zmoq.Watch, ns []string, add bool) {
			if len(ns) != 2 || ns[1] != "relay" {
				t.Error(ns)
			}
			if !add {
				withdrawn = true
				cancel()
				return
			}
			_, err := w.Session().TrackStatus(tr, zmoq.Options{})
			check(err)
		},
		OnTrackStatus: func(w zmoq.Watch, i zmoq.Info, err error) {
			check(err)
			if i.Properties != info.Properties {
				t.Error("status", i)
			}
			past, err = w.Session().Fetch(tr, zmoq.Options{Priority: 128})
			check(err)
			live, err = w.Session().Subscribe(tr)
			check(err)
		},
		OnSubscribed: func(s zmoq.Subscription, err error) {
			check(err)
			if s.Properties() != info.Properties {
				t.Error("properties")
			}
		},
		OnObject: func(_ zmoq.Delivery, m zmoq.Object) {
			if string(m.Properties) != string(props) {
				t.Error(m)
			}
		},
		OnData: func(d zmoq.Delivery, p []byte) int {
			if d.Subscription() == past {
				old = append(old, p...)
			} else if d.Subscription() == live {
				now = append(now, p...)
			}
			return len(p)
		},
		OnDone: func(_ zmoq.Subscription, err error) {
			check(err)
			n++
			if n == 2 {
				check(announced.Cancel())
			}
		},
	})
	err = rt.Run(ctx)
	if err != nil && err != context.Canceled || !withdrawn || string(now) != "new" || string(old) != "old" {
		t.Fatalf("%v withdrawal %v live %q fetch %q", err, withdrawn, now, old)
	}
}

// Both publishers advertise the same track. The subscriber sees a single
// copy of the shared group and receives the two distinct groups as well.
func TestBrokerReplicas(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	b, err := native.NewBinding(native.Options{Connections: 6})
	bindingtest.Check(t, err)
	rt := bindingtest.Runtime(t, b.Middleware(), b.BindFD)
	tc, err := localcert.New(bindingtest.Host)
	bindingtest.Check(t, err)
	grant := func(zmoq.Session, zmoq.Track) bool { return true }
	r, err := relay.New(relay.Options{Publishers: 2, Authorize: grant, AuthorizePublish: grant})
	bindingtest.Check(t, err)
	for range 3 {
		op, err := b.Prepare(native.Config{Server: true, TLS: tc, Session: zmoq.Config{Handler: r.Handler()}})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Accept(op))
	}
	dial := func(h zmoq.Handler) {
		op, err := b.Prepare(native.Config{TLS: tc, Session: zmoq.Config{Handler: h}})
		bindingtest.Check(t, err)
		bindingtest.Check(t, b.Dial(b.LocalAddr(), op))
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Error(err)
			cancel()
		}
	}
	tr := zmoq.Track{Namespace: []string{"demo"}, Name: "replicated"}
	var sink zmoq.Session
	var ready int
	start := func() {
		ready++
		if ready == 3 {
			_, err := sink.Subscribe(tr)
			check(err)
		}
	}
	for n := range 2 {
		dial(zmoq.Handler{
			OnReady:    func(s zmoq.Session) { _, err := s.PublishNamespace(tr.Namespace); check(err) },
			OnWatching: func(_ zmoq.Watch, err error) { check(err); start() },
			OnSubscribe: func(o zmoq.Offer, _ zmoq.Track) {
				p, err := o.Accept()
				check(err)
				for _, id := range []uint64{0, uint64(n + 1)} {
					g, err := p.OpenSubgroup(zmoq.Group{ID: id, Priority: 128})
					check(err)
					check(g.Send(0, []byte{byte(id)}, func(n int, err error) {
						check(err)
						if n != 1 {
							t.Errorf("accepted %d", n)
						}
					}))
					check(g.Finish())
				}
				check(p.Finish())
			},
		})
	}
	var counts [3]int
	var done int
	dial(zmoq.Handler{
		OnReady:      func(s zmoq.Session) { sink = s; start() },
		OnSubscribed: func(_ zmoq.Subscription, err error) { check(err) },
		OnData: func(_ zmoq.Delivery, p []byte) int {
			for _, n := range p {
				if int(n) >= len(counts) {
					t.Errorf("unexpected payload %x", p)
					cancel()
					break
				}
				counts[n]++
			}
			return len(p)
		},
		OnDone: func(_ zmoq.Subscription, err error) { done++; check(err); cancel() },
	})
	err = rt.Run(ctx)
	if err != nil && err != context.Canceled || done != 1 || counts != [3]int{1, 1, 1} {
		t.Fatalf("replica delivery %v, done %d, counts %v", err, done, counts)
	}
}
